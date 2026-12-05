"""Build the client with CMake from any working directory."""

import subprocess
from pathlib import Path


def main():
    source_dir = Path(__file__).resolve().parent
    build_dir = source_dir / "build"
    try:
        subprocess.run(["cmake", "-S", str(source_dir), "-B", str(build_dir)], check=True)
        subprocess.run(["cmake", "--build", str(build_dir), "--parallel", "2"], check=True)
    except FileNotFoundError as error:
        raise SystemExit("CMake is required. See README.md for build dependencies.") from error
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode) from error


if __name__ == "__main__":
    main()
