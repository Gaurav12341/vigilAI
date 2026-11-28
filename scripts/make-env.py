"""Create .env from .env.example, filling values that are already set in the environment
(e.g. Codespaces secrets GROQ_API_KEY, GEMINI_API_KEY, OPENROUTER_API_KEY, NVIDIA_API_KEY).
Values are written only to the local, git-ignored .env file and never printed."""

import os
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent
example = root / ".env.example"
target = root / ".env"

if target.exists():
    sys.exit(".env already exists")

lines = []
filled = []
for line in example.read_text().splitlines():
    key, sep, default = line.partition("=")
    if sep and not line.lstrip().startswith("#") and os.environ.get(key.strip()):
        lines.append(f"{key}={os.environ[key.strip()]}")
        filled.append(key.strip())
    else:
        lines.append(line)

target.write_text("\n".join(lines) + "\n")
target.chmod(0o600)
print(f"filled from environment: {', '.join(filled) or 'none'}")
