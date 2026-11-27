import importlib
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent


def load_service_module(service_name: str, module_name: str):
    """Safely load a module from a specific microservice without `app` namespace collisions."""
    service_path = str(ROOT_DIR / "services" / service_name)

    for key in list(sys.modules.keys()):
        if key == "app" or key.startswith("app."):
            del sys.modules[key]

    for p in list(sys.path):
        if str(ROOT_DIR / "services") in p:
            sys.path.remove(p)

    sys.path.insert(0, service_path)
    return importlib.import_module(module_name)
