import math
from typing import List

class ThresholdModel:
    """Simple threshold model: returns '1' if average(features) > threshold, else '0'."""
    def __init__(self, threshold: float = 0.5):
        self.threshold = float(threshold)

    def predict(self, X: List[float]):
        avg = sum(X) / max(1, len(X))
        return 1 if avg > self.threshold else 0

    def predict_proba(self, X: List[float]):
        avg = sum(X) / max(1, len(X))
        score = 1 / (1 + math.exp(-(avg - self.threshold)))
        return [1 - score, score]
