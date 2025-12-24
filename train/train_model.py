# Simple training script that instantiates ThresholdModel and pickles it.
import os, pickle
from pathlib import Path
from models.threshold_model import ThresholdModel

MODEL_VERSION = os.getenv('MODEL_VERSION', 'v1.0.0')
out_dir = Path('models')
out_dir.mkdir(exist_ok=True)
model = ThresholdModel(threshold=0.5)
out_path = out_dir / f'model_{MODEL_VERSION}.pkl'
with open(out_path, 'wb') as f:
    pickle.dump(model, f)
print('Saved model to', out_path)
