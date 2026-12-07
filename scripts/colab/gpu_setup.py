# Runs INSIDE the Colab kernel after bootstrap.py: GPU-side deps for the v3 models + a quick sanity check.
import subprocess
import sys

subprocess.run([sys.executable, "-m", "pip", "install", "-q", "-r",
                "/content/steam_rec/requirements-colab-gpu.txt"], check=True)
import implicit
import torch

print("[gpu_setup] torch", torch.__version__, "cuda", torch.cuda.is_available(),
      torch.cuda.get_device_name(0) if torch.cuda.is_available() else "-")
print("[gpu_setup] implicit", implicit.__version__, "HAS_CUDA", implicit.gpu.HAS_CUDA)
try:
    import sentence_transformers

    print("[gpu_setup] sentence_transformers", sentence_transformers.__version__)
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "sentence-transformers"], check=True)
    print("[gpu_setup] installed sentence-transformers")
print(subprocess.run("nvidia-smi --query-gpu=name,memory.total --format=csv,noheader", shell=True, check=False,
                     capture_output=True, text=True).stdout.strip())
r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
                    "/content/steam_rec/tests/unit/test_v3_models.py", "-k", "torch or ease or topk"],
                   capture_output=True, text=True, check=False, cwd="/content/steam_rec")
print("[gpu_setup] v3 GPU tests:", r.stdout.strip().splitlines()[-1] if r.stdout.strip() else r.stderr[-500:])
