import time
import queue
import threading
from typing import Any, Callable, Generator, Optional, List


class NeonStream:
    """High-performance real-time streaming engine."""

    def __init__(self, buffer_size: int = 1000, timeout: float = 30.0):
        self.buffer_size = buffer_size
        self.timeout = timeout
        self._queue: queue.Queue = queue.Queue(maxsize=buffer_size)
        self._subscribers: List[Callable] = []
        self._running = False
        self._thread: Optional[threading.Thread] = None

    def push(self, data: Any) -> bool:
        """Push data into stream."""
        try:
            self._queue.put_nowait(data)
            for sub in self._subscribers:
                sub(data)
            return True
        except queue.Full:
            return False

    def pull(self, block: bool = True) -> Optional[Any]:
        """Pull data from stream."""
        try:
            return self._queue.get(block=block, timeout=self.timeout)
        except queue.Empty:
            return None

    def stream(self, source: Callable, interval: float = 0.1) -> 'NeonStream':
        """Start streaming from a source function."""
        self._running = True
        def _run():
            while self._running:
                data = source()
                if data is not None:
                    self.push(data)
                time.sleep(interval)
        self._thread = threading.Thread(target=_run, daemon=True)
        self._thread.start()
        return self

    def subscribe(self, callback: Callable) -> 'NeonStream':
        """Subscribe to stream events."""
        self._subscribers.append(callback)
        return self

    def pipe(self, transform: Callable) -> 'NeonStream':
        """Pipe stream through a transform function."""
        new_stream = NeonStream(self.buffer_size)
        def _transform(data):
            new_stream.push(transform(data))
        self.subscribe(_transform)
        return new_stream

    def generator(self) -> Generator:
        """Yield items from stream as generator."""
        while True:
            item = self.pull()
            if item is None:
                break
            yield item

    def stop(self):
        """Stop streaming."""
        self._running = False

    def size(self) -> int:
        return self._queue.qsize()
