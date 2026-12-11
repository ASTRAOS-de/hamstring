from collections import deque


class SlidingWindowVoting:
    """Apply a strict positive-vote threshold to a fixed number of recent windows."""

    def __init__(self, window_count: int, threshold: float):
        if type(window_count) is not int or window_count < 1:
            raise ValueError("vote_window_count must be a positive integer")
        if (
            isinstance(threshold, bool)
            or not isinstance(threshold, (int, float))
            or not 0 <= threshold <= 1
        ):
            raise ValueError("vote_threshold must be a number between 0 and 1")

        self.window_count = window_count
        self.threshold = threshold

    def new_history(self) -> deque[bool]:
        """Create a vote history that automatically drops the oldest vote when full."""
        return deque(maxlen=self.window_count)

    def record(self, history: deque[bool], positive: bool) -> float | None:
        """Return the positive vote fraction once a full history exceeds the threshold."""
        history.append(bool(positive))
        if len(history) < self.window_count:
            return None

        fraction = sum(history) / self.window_count
        return fraction if fraction > self.threshold else None
