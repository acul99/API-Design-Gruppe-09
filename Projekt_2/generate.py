"""Generate the Python messages and stubs using the lecture's protoc workflow."""
from pathlib import Path
import sys
import grpc_tools
from grpc_tools import protoc

ROOT = Path(__file__).resolve().parent

if __name__ == "__main__":
    sys.exit(protoc.main([
        "grpc_tools.protoc", f"-I{ROOT}",
        f"-I{Path(grpc_tools.__file__).parent / '_proto'}",
        f"--python_out={ROOT}", f"--grpc_python_out={ROOT}",
        str(ROOT / "charging.proto"),
    ]))
