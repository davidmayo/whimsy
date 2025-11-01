from __future__ import annotations
import time
import threading
from pathlib import Path
from typing import Callable, Optional


class FileWatcher(threading.Thread):
    def __init__(
        self,
        *,
        path: Path,
        callback: Callable[[Path], None],
        exception_callback: Optional[Callable[[Exception], None]] = None,
        poll_interval: float = 0.25,
        callback_on_file_discovery: bool = True,
        daemon: bool = True,
    ):
        super().__init__(daemon=daemon)
        self.path = Path(path)
        self.callback = callback
        self.exception_callback = exception_callback
        self.poll_interval = poll_interval
        self.callback_on_file_discovery = callback_on_file_discovery
        self._stop_event = threading.Event()
        self._last_modified_time: float | None = None
        """The most recent observed mtime of the file, or None if the file didn't exist."""

    def stop(self) -> None:
        """Signal the thread to stop."""
        self._stop_event.set()

    def stopped(self) -> bool:
        return self._stop_event.is_set()

    def _get_last_modified_time(self) -> float | None:
        """Return the last modified time of the file, or None if it doesn't exist."""
        try:
            return self.path.stat().st_mtime
        except FileNotFoundError:
            return None

    # def _stat_tuple(self) -> Optional[Tuple[int, int, float]]:
    #     """Return a tuple identifying the file (device, inode, mtime)."""
    #     try:
    #         st = self.path.stat()
    #         return (
    #             int(getattr(st, "st_dev", 0)),
    #             int(getattr(st, "st_ino", 0)),
    #             st.st_mtime,
    #         )
    #     except FileNotFoundError:
    #         return None

    def _do_callback(self) -> None:
        try:
            self.callback(self.path)
        except Exception as exc:
            if self.exception_callback:
                self.exception_callback(exc)

    def run(self) -> None:
        """Main watcher loop."""
        while not self.stopped():
            current_modified_time = self._get_last_modified_time()

            if current_modified_time is None:
                # File missing — reset known state so recreation is detected
                if self._last_modified_time is not None:
                    self._last_modified_time = None
                time.sleep(self.poll_interval)
                continue

            if self._last_modified_time is None:
                # First time seeing file
                self._last_modified_time = current_modified_time
                if self.callback_on_file_discovery:
                    self._do_callback()
            elif current_modified_time != self._last_modified_time:
                # File changed: size, mtime, or inode
                self._last_modified_time = current_modified_time
                self._do_callback()

            time.sleep(self.poll_interval)


if __name__ == "__main__":
    from pathlib import Path

    def on_change(p: Path):
        print(f"File changed: {p}")

    watcher = FileWatcher(
        path=Path("sample_data/time_series.csv"),
        callback=on_change,
        poll_interval=0.5,
    )
    watcher.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        watcher.stop()
        watcher.join()
